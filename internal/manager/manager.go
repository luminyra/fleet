// Package manager owns the Fleet catalog and supervises its Keel processes.
package manager

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/luminyra/cask"
	"github.com/luminyra/fleet/internal/adapter/persistence"
	"github.com/luminyra/fleet/internal/core"
	"github.com/luminyra/fleet/internal/domain/agent"
	"github.com/luminyra/fleet/internal/domain/task"
	"github.com/luminyra/fleet/internal/taskhistory"
)

var (
	ErrNotFound = agent.ErrNotFound
	ErrConflict = agent.ErrConflict
)

type Manager struct {
	controls     *persistence.Controls
	batches      batchQueue
	tasks        *taskhistory.Store
	recording    sync.WaitGroup
	dir          string
	pg           *persistence.PostgresCatalog
	audit        *persistence.AuditTrail
	localHistory *cask.DB
	start        core.Start

	// Shutdown excludes commands, but never blocks events from draining.
	gate   sync.RWMutex
	mu     sync.Mutex
	closed bool
	agents map[string]*entry
}

type entry struct {
	generation uint64
	taskID     string
	core.Agent
	command bool
	process core.Process
	done    chan struct{}
}

func (m *Manager) List() []core.Agent {
	m.mu.Lock()
	defer m.mu.Unlock()
	list := make([]core.Agent, 0, len(m.agents))
	for _, a := range m.agents {
		list = append(list, listItem(a.Agent))
	}
	slices.SortFunc(list, func(a, b core.Agent) int { return compareAgent(&a, &b) })
	return list
}

func listItem(v core.Agent) core.Agent {
	v.Events = nil
	if len(v.Samples) > 0 {
		v.Samples = v.Samples[len(v.Samples)-1:]
	}
	return snapshot(v)
}

func compareAgent(a, b *core.Agent) int {
	if n := strings.Compare(a.Name, b.Name); n != 0 {
		return n
	}
	return strings.Compare(a.ID, b.ID)
}

func snapshot(v core.Agent) core.Agent {
	v.Events = slices.Clone(v.Events)
	v.Samples = slices.Clone(v.Samples)
	if v.StartedAt != nil {
		at := *v.StartedAt
		v.StartedAt = &at
	}
	return v
}

func (m *Manager) Get(id string) (core.Agent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a := m.agents[id]
	if a == nil {
		return core.Agent{}, ErrNotFound
	}
	return snapshot(a.Agent), nil
}

func (m *Manager) Create(c core.Config) (core.Agent, error) {
	return m.CreateContext(context.Background(), c)
}

func (m *Manager) CreateContext(ctx context.Context, c core.Config) (core.Agent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return core.Agent{}, ErrConflict
	}
	id := rand.Text()
	if err := m.save(ctx, id, &c); err != nil {
		return core.Agent{}, err
	}
	v := core.Agent{ID: id, Config: c, Status: agent.StatusStopped}
	m.agents[id] = &entry{Agent: v}
	return v, nil
}

func (m *Manager) Update(id string, c core.Config) (core.Agent, error) {
	return m.UpdateContext(context.Background(), id, c)
}

func (m *Manager) UpdateContext(ctx context.Context, id string, c core.Config) (core.Agent, error) {
	return m.change(ctx, id, &c)
}

func (m *Manager) Delete(id string) error {
	return m.DeleteContext(context.Background(), id)
}

func (m *Manager) DeleteContext(ctx context.Context, id string) error {
	_, err := m.change(ctx, id, nil)
	return err
}

func (m *Manager) change(ctx context.Context, id string, c *core.Config) (core.Agent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a := m.agents[id]
	if a == nil {
		return core.Agent{}, ErrNotFound
	}
	if !agent.CanMutateConfig(m.closed, a.command, a.process != nil) {
		return core.Agent{}, ErrConflict
	}
	if err := m.save(ctx, id, c); err != nil {
		return core.Agent{}, err
	}
	if c == nil {
		delete(m.agents, id)
		return core.Agent{}, nil
	}
	if agent.ConfigResetsHistory(toDomainConfig(a.Config), toDomainConfig(*c)) {
		a.Agent = core.Agent{ID: id, Status: agent.StatusStopped}
	}
	a.generation++
	a.Config = *c
	return snapshot(a.Agent), nil
}

// Action reserves one agent until the command has finished. Process I/O is
// outside mu: a child must always be able to emit events or exit.
func (m *Manager) Action(id, action, text string) error {
	return m.ActionContext(context.Background(), id, action, text)
}

func (m *Manager) ActionContext(ctx context.Context, id, action, text string) error {
	return m.actionContext(ctx, id, action, text, nil)
}

func (m *Manager) actionContext(ctx context.Context, id, action, text string, expected *batchTarget) (err error) {
	m.gate.RLock()
	defer m.gate.RUnlock()
	m.mu.Lock()
	a := m.agents[id]
	if a == nil {
		m.mu.Unlock()
		return ErrNotFound
	}
	if m.closed || a.command || expected != nil && (*expected != batchSnapshot(a) || !eligible(a, action)) {
		m.mu.Unlock()
		return ErrConflict
	}
	a.command = true
	p, status := a.process, a.Status
	m.mu.Unlock()
	defer func() { m.mu.Lock(); a.command = false; m.mu.Unlock() }()

	if m.audit != nil && agent.ValidAction(action) {
		defer func() { m.audit.RecordAction(ctx, id, action, err) }()
	}
	if m.pg != nil && agent.ValidAction(action) {
		// Stop and abort remain available during a database outage.
		if agent.ActionRequiresHealthyCatalog(action) && !m.pg.Healthy(ctx) {
			return ErrCatalogUnavailable
		}
	}
	switch action {
	case agent.ActionStart:
		if p == nil {
			return m.launch(a)
		}
	case agent.ActionStop:
		if p != nil {
			return m.stop(a)
		}
	case agent.ActionRestart:
		if p != nil {
			if err := m.stop(a); err != nil {
				return err
			}
		}
		return m.launch(a)
	case agent.ActionPrompt:
		if status == agent.StatusRunning && p != nil {
			// Commands exclude edits. A process can still exit during the write.
			id, err := m.tasks.Start(ctx, a.ID, a.Name, a.Model)
			if err != nil {
				return ErrCatalogUnavailable
			}
			m.mu.Lock()
			if a.process == nil || a.Status != agent.StatusRunning {
				m.mu.Unlock()
				if e := m.tasks.Finish(id, task.Interrupted); e != nil {
					slog.Error("Fleet task history write failed", "task", id)
				}
				return ErrConflict
			}
			a.taskID = id
			a.Status = agent.StatusBusy
			m.mu.Unlock()
			if err := p.Prompt(text); err != nil {
				m.mu.Lock()
				var failed string
				if a.taskID == id {
					failed = m.takeTask(a)
					if a.Status == agent.StatusBusy {
						a.Status = agent.StatusRunning
					}
				}
				m.mu.Unlock()
				m.endTask(failed, task.Failed)
				return err
			}
			return nil
		}
	case agent.ActionAbort:
		if status == agent.StatusBusy && p != nil {
			return p.Abort()
		}
	}
	return ErrConflict
}

// takeTask runs under mu. Prompt, a terminal event and process exit can race.
func (m *Manager) takeTask(a *entry) string {
	id := a.taskID
	if id != "" {
		a.taskID = ""
		m.recording.Add(1)
	}
	return id
}

func (m *Manager) endTask(id, outcome string) {
	if id == "" {
		return
	}
	defer m.recording.Done()
	if err := m.tasks.Finish(id, outcome); err != nil {
		slog.Error("Fleet task history write failed", "task", id)
	}
}

func (m *Manager) TaskHistory(ctx context.Context, q task.Query) (task.Page, error) {
	return m.tasks.Page(ctx, q)
}

func (m *Manager) launch(a *entry) error {
	m.mu.Lock()
	done := make(chan struct{})
	a.generation++
	a.done = done
	a.Status = agent.StatusStarting
	a.Session, a.SandboxID, a.AssignedNode = "", "", ""
	if a.Node == "" {
		a.AssignedNode = "local"
	}
	a.Samples = nil
	a.record(core.Event{Type: "process.starting"})
	m.mu.Unlock()

	p, err := m.start(a.ID, a.Config, func(e core.Event) {
		var id, outcome string
		m.mu.Lock()
		defer func() { m.mu.Unlock(); m.endTask(id, outcome) }()
		if a.done != done {
			return
		}
		a.record(e)
		switch e.Type {
		case "run.completed":
			outcome = task.Completed
		case "run.failed":
			outcome = task.Failed
		case "run.aborted":
			outcome = task.Aborted
		}
		if outcome != "" {
			id = m.takeTask(a)
		}
		if e.AssignedNode != "" {
			a.AssignedNode = e.AssignedNode
		}
		if e.SandboxID != "" {
			a.SandboxID = e.SandboxID
		}
		if a.Status == agent.StatusStopping {
			return
		}
		switch e.Type {
		case "ready":
			a.Session = e.Session
			a.Status = agent.StatusRunning
		case "run.started":
			a.Status = agent.StatusBusy
		case "run.completed", "run.failed", "run.aborted":
			a.Status = agent.StatusRunning
		}
	})
	m.mu.Lock()
	defer m.mu.Unlock()
	if err != nil {
		a.done = nil
		a.Status = agent.StatusFailed
		a.record(core.Event{Type: "process.failed", Text: err.Error()})
		return err
	}
	now := time.Now()
	a.StartedAt = &now
	a.process = p
	a.PID = p.PID()
	go m.watch(a, p, done)
	return nil
}

func (m *Manager) watch(a *entry, p core.Process, done chan struct{}) {
	exited := make(chan error, 1)
	go func() { exited <- p.Wait() }()
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	for {
		if s, err := p.Sample(); err == nil {
			m.mu.Lock()
			if n := len(a.Samples); n == 0 || s.At.After(a.Samples[n-1].At) {
				a.Samples = appendRecent(a.Samples, s)
			}
			m.mu.Unlock()
		}
		select {
		case <-ticker.C:
		case err := <-exited:
			m.mu.Lock()
			id := m.takeTask(a)
			a.process, a.done, a.StartedAt = nil, nil, nil
			a.PID = 0
			if a.Status == agent.StatusStopping {
				a.Status = agent.StatusStopped
				a.record(core.Event{Type: "process.stopped"})
			} else {
				a.Status = agent.StatusFailed
				msg := "unexpected process exit"
				if err != nil {
					msg = err.Error()
				}
				a.record(core.Event{Type: "process.failed", Text: msg})
			}
			m.mu.Unlock()
			m.endTask(id, task.Interrupted)
			close(done)
			return
		}
	}
}

func (m *Manager) stop(a *entry) error {
	m.mu.Lock()
	p, done := a.process, a.done
	if p == nil {
		m.mu.Unlock()
		return nil
	}
	prev := a.Status
	a.Status = agent.StatusStopping
	m.mu.Unlock()
	if err := p.Stop(); err != nil {
		m.mu.Lock()
		defer m.mu.Unlock()
		if a.done == done {
			a.Status = prev
			a.record(core.Event{Type: "error", Text: err.Error()})
			return err
		}
		return nil
	}
	<-done
	return nil
}

func (m *Manager) Close() error {
	m.batches.shutdown()
	m.gate.Lock()
	defer m.gate.Unlock()
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()
	var wg sync.WaitGroup
	errs := make(chan error, len(m.agents))
	for _, a := range m.agents {
		wg.Go(func() {
			if err := m.stop(a); err != nil {
				errs <- err
			}
		})
	}
	wg.Wait()
	m.recording.Wait()
	close(errs)
	var result error
	for err := range errs {
		result = errors.Join(result, err)
	}
	result = errors.Join(result, m.tasks.Flush(context.Background()))
	if m.localHistory != nil {
		result = errors.Join(result, m.localHistory.Close())
	}
	return result
}

func (a *entry) record(e core.Event) {
	if e.At.IsZero() {
		e.At = time.Now()
	}
	// Large model responses should never pin complete RPC frames in memory.
	const limit = 16 << 10
	if len(e.Text) > limit {
		n := limit
		for !utf8.RuneStart(e.Text[n]) {
			n--
		}
		e.Text = e.Text[:n] + "…"
	}
	a.Events = appendRecent(a.Events, e)
	// Bound retained text as well as event count. Clear evicted references.
	remaining := 64 << 10
	for i, v := range slices.Backward(a.Events) {
		remaining -= len(v.Text)
		if remaining < 0 {
			a.Events = slices.Delete(a.Events, 0, i+1)
			break
		}
	}
}

func appendRecent[T any](items []T, v T) []T {
	const maxRecent = 120
	if len(items) == maxRecent {
		copy(items, items[1:])
		items = items[:maxRecent-1]
	}
	return append(items, v)
}
